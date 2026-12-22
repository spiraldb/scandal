use super::*;

#[test]
fn row_idx_accepts_the_last_identity_but_never_repeats_it() -> VortexResult<()> {
    let read = |data: Vec<i64>| {
        let (root, ..) = TrackingLeaf::new(PrimitiveArray::from_iter(data).into_array());
        let request =
            ScanRequest::new(None, Emit::Project(test_row_idx_expr().bind(root.dtype())?));
        let scan = Scan::builder(root, request, ScanOrder::Unordered)?
            .with_row_idx_offset(u64::MAX)
            .start();
        collect_all_batches(&scan)
    };
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let one = read(vec![1])?
        .0
        .pop()
        .unwrap()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(one.as_slice::<u64>(), &[u64::MAX]);
    let Err(err) = read(vec![1, 2]) else {
        panic!("accepted a duplicate row identity")
    };
    assert!(err.to_string().contains("row index overflow"), "{err}");
    Ok(())
}

#[test]
fn reverse_row_idx_preserves_physical_positions_across_uneven_files() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let chunk = |values: Vec<i64>| {
        let row_count = values.len() as u64;
        let (leaf, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter(values).into_array());
        Arc::new(Plan::Struct {
            row_count,
            fields: Arc::new(VecFieldSource {
                dtype: dtype.clone(),
                cols: vec![leaf],
            }),
        })
    };
    let file = |children: Vec<Arc<Plan>>| Plan::from_partitions(dtype.clone(), children);
    // Zone-local delivery spans must not shift the plan-relative survivors.
    let zoned = Arc::new(Plan::zoned(
        chunk(vec![1, 0, 0, 0, 0, 1, 0, 0]),
        Arc::new(FixedI64ZoneSource {
            zones: vec![None, None],
        }),
    ));
    let files = file(vec![
        zoned,
        file(vec![chunk(vec![1, 0, 1]), chunk(vec![1])]),
    ]);
    let request = ScanRequest::new(
        Some(eq(col("x"), lit(1_i64)).bind(&dtype)?),
        Emit::Project(test_row_idx_expr().bind(&dtype)?),
    );
    assert!(
        request
            .for_expansion(EvidenceEvaluator::default_session())
            .requires_positions()
    );
    let scan = Scan::builder(files, request, ScanOrder::ReverseRowOrdered)?
        .with_row_idx_offset(1000)
        .start();
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let mut ids = Vec::new();
    for batch in collect_all_batches(&scan)?.0 {
        let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
        ids.extend_from_slice(array.as_slice::<u64>());
    }
    assert_eq!(ids, [1011, 1010, 1008, 1005, 1000]);
    Ok(())
}

#[test]
fn row_limit_applies_to_ordered_projections_but_not_reductions() -> VortexResult<()> {
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["k", "v"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let (k_leaf, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 2, 3, 4]).into_array());
    let (v_leaf, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array());
    let plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: dt.clone(),
            cols: vec![k_leaf, v_leaf],
        }),
    });

    let grouped = ScanRequest::new(
        None,
        Emit::Aggregate {
            keys: vec![col("k").bind(&dt)?],
            measures: Vec::new(),
        },
    );
    let scan_gb = Scan::builder(Arc::clone(&plan), grouped, ScanOrder::RowOrdered)?
        .with_row_limit(2)
        .start();
    let (gb_batches, _) = collect_all_batches(&scan_gb)?;
    let gb_rows: usize = gb_batches.iter().map(ArrayRef::len).sum();
    assert_eq!(gb_rows, 4, "GroupBy must see all distinct groups");

    let request = ScanRequest::new(None, Emit::Project(col("k").bind(&dt)?));
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    for (order, expected) in [
        (ScanOrder::RowOrdered, [1, 2]),
        (ScanOrder::ReverseRowOrdered, [4, 3]),
    ] {
        let scan = Scan::builder(Arc::clone(&plan), request.clone(), order)?
            .with_row_limit(2)
            .start();
        let mut keys = Vec::new();
        for batch in collect_all_batches(&scan)?.0 {
            let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
            keys.extend_from_slice(array.as_slice::<i64>());
        }
        assert_eq!(keys, expected);
    }
    Ok(())
}
