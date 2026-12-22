use super::*;

#[test]
fn wave1_filter_step_honors_root_field_source_validity_for_eq_and_is_null() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["x", "y"]),
            vec![
                DType::Primitive(PType::I64, Nullability::Nullable),
                DType::Primitive(PType::I64, Nullability::Nullable),
            ],
        ),
        Nullability::Nullable,
    );
    // Underlying leaf `x` has `[5, 5, 5, 9]`, while root struct validity is `[true, false, true, false]`.
    // Row 1 and Row 3 are NULL structs (`x` is effectively NULL!).
    let make_plan = || {
        let (x_leaf, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([5_i64, 5, 5, 9]).into_array());
        let (y_leaf, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([100_i64, 200, 300, 400]).into_array());
        let (val_leaf, _, _, _) =
            TrackingLeaf::new(BoolArray::from_iter([true, false, true, false]).into_array());
        Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: dt.clone(),
                cols: vec![x_leaf, y_leaf],
                validity: Some(val_leaf),
            }),
        })
    };

    // 1. Single-column equality `x == 5` (`single_col_expr` fast path): MUST reject row 1 (NULL struct),
    //    emitting only rows 0 (`y=100`) and 2 (`y=300`)!
    let program_eq = Arc::new(ScanProgram::compile_emit(
        Some(eq(col("x"), lit(5_i64)).bind(&dt)?),
        Emit::Project(pack([("y", col("y"))], Nullability::NonNullable).bind(&dt)?),
    ));
    let (eq_batches, _) = collect_all_batches(&Scan::open(
        make_plan(),
        ScanRequest::from_program(program_eq),
        ScanOrder::RowOrdered,
    )?)?;
    let mut eq_ys = Vec::new();
    for b in eq_batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let yc = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        eq_ys.extend_from_slice(yc.as_slice::<i64>());
    }
    assert_eq!(eq_ys, vec![100, 300]);

    // 2. `x IS NULL`: MUST match rows 1 and 3 where root struct validity is `false`!
    let program_null = Arc::new(ScanProgram::compile_emit(
        Some(is_null(col("x")).bind(&dt)?),
        Emit::Project(test_row_idx_expr().bind(&dt)?),
    ));
    let (null_batches, _) = collect_all_batches(&Scan::open(
        make_plan(),
        ScanRequest::from_program(program_null),
        ScanOrder::RowOrdered,
    )?)?;
    let mut null_rids = Vec::new();
    for b in null_batches {
        let p = b.execute::<PrimitiveArray>(&mut ctx)?;
        null_rids.extend_from_slice(p.as_slice::<u64>());
    }
    assert_eq!(null_rids, vec![1, 3]);
    Ok(())
}

#[test]
fn cached_filter_conjuncts_preserve_root_validity() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    for (nullability, expected) in [
        (Nullability::NonNullable, vec![0_u64]),
        (Nullability::Nullable, vec![0_u64, 2]),
    ] {
        let dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["x", "y"]),
                vec![DType::Primitive(PType::I64, Nullability::Nullable); 2],
            ),
            nullability,
        );
        // Row 0 has two null children. Row 2 has neither, but its parent can be null.
        let cols = [
            [None, None, Some(5_i64), Some(9)],
            [None, Some(2), Some(3), None],
        ]
        .map(|values| TrackingLeaf::new(PrimitiveArray::from_option_iter(values).into_array()).0);
        let validity = (nullability == Nullability::Nullable).then(|| {
            TrackingLeaf::new(BoolArray::from_iter([true, true, false, true]).into_array()).0
        });
        let plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: dt.clone(),
                cols: cols.into(),
                validity,
            }),
        });
        // Project both fields so whichever predicate runs first populates the column cache
        // and makes the second predicate eligible for synchronous evaluation.
        let program = ScanProgram::compile_project(
            Some(and(is_null(col("x")), is_null(col("y"))).bind(&dt)?),
            pack(
                [
                    ("rid", test_row_idx_expr()),
                    ("x", col("x")),
                    ("y", col("y")),
                ],
                Nullability::NonNullable,
            )
            .bind(&dt)?,
        );
        assert_eq!(program.conjuncts.len(), 2);
        let scan = Scan::open(
            plan,
            ScanRequest::from_program(Arc::new(program)),
            ScanOrder::RowOrdered,
        )?;
        let mut rows = Vec::new();
        for batch in collect_all_batches(&scan)?.0 {
            let st = batch.execute::<StructArray>(&mut ctx)?;
            let ids = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            rows.extend_from_slice(ids.as_slice::<u64>());
        }
        assert_eq!(rows, expected);
    }
    Ok(())
}

#[test]
fn empty_root_selection_in_filter_still_evaluates_on_a_struct() -> VortexResult<()> {
    let packed = StructArray::try_new(
        FieldNames::from(["id"]),
        vec![PrimitiveArray::from_iter([11_i64, 22]).into_array()],
        2,
        Validity::NonNullable,
    )?
    .into_array();
    let (plan, _, _, _) = TrackingLeaf::new(packed);
    let empty = crate::plan::select(FieldNames::empty(), root());
    let filter = crate::plan::is_not_null(empty.clone()).bind(plan.dtype())?;
    let request = ScanRequest::new(
        Some(filter),
        crate::plan::Emit::Project(empty.bind(plan.dtype())?),
    );
    let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let (mut batches, _) = collect_all_batches(&scan)?;
    assert_eq!(batches.len(), 1);
    let st = batches.remove(0).execute::<StructArray>(&mut ctx)?;
    assert_eq!(st.len(), 2);
    assert_eq!(st.iter_unmasked_fields().count(), 0);
    Ok(())
}

#[test]
fn empty_projection_keeps_root_validity_across_physical_layouts() -> VortexResult<()> {
    let packed = StructArray::try_new(
        FieldNames::from(["id"]),
        vec![PrimitiveArray::from_iter([10_i64, 20]).into_array()],
        2,
        Validity::from_iter([false, true]),
    )?
    .into_array();
    for plan in [
        Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(packed.clone())))),
        TrackingLeaf::new(packed.clone()).0,
    ] {
        for filter in [Some(eq(lit(1_i32), lit(1_i32)).bind(plan.dtype())?), None] {
            let request = ScanRequest::project_masks(plan.dtype(), filter, &[])?;
            let scan = Scan::open(plan.clone(), request, ScanOrder::RowOrdered)?;
            let mut ctx = ExecutionCtx::new(scan.session().clone());
            let (mut batches, _) = collect_all_batches(&scan)?;
            assert_eq!(batches.len(), 1);
            let st = batches.remove(0).execute::<StructArray>(&mut ctx)?;
            assert_eq!(st.len(), 2);
            assert_eq!(st.iter_unmasked_fields().count(), 0);
            let valid = st.struct_validity().execute_mask(st.len(), &mut ctx)?;
            assert!(!valid.value(0));
            assert!(valid.value(1));
        }
    }
    Ok(())
}

#[test]
fn empty_mask_on_a_scalar_is_a_root_projection() -> VortexResult<()> {
    let (plan, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([17_i64, 23]).into_array());
    let request = ScanRequest::project_masks(plan.dtype(), None, &[])?;
    let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let (mut batches, _) = collect_all_batches(&scan)?;
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches
            .remove(0)
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[17, 23]
    );
    Ok(())
}
