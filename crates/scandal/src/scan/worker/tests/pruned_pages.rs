use super::*;

#[test]
fn unnest_resumes_many_fully_pruned_pages_of_one_view() -> VortexResult<()> {
    // A filtered page spans four raw elements at max_rows = 1. Leave a short
    // final page and use one resident zone so every proof completes inline.
    const ELEMENTS: u64 = 4 * 512 + 1;
    let elem_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["items"]), vec![list_dt.clone()]),
        Nullability::NonNullable,
    );
    let (data, reads, decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter((0..ELEMENTS).map(|_| 1_i32)).into_array());
    let elements = Arc::new(Plan::Indexed {
        data,
        evidence: Arc::new(FixedElemZoneSource {
            zone_len: ELEMENTS,
            total_rows: ELEMENTS,
            col_dtype: elem_dt.clone(),
            zones: vec![Some(ZoneStats {
                min: Some(Scalar::from(1_i32)),
                max: Some(Scalar::from(1_i32)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            })],
        }),
    });
    let list = Arc::new(Plan::List {
        row_count: 1,
        dtype: list_dt,
        mapping: ListMapping::Views {
            offsets: TrackingLeaf::new(PrimitiveArray::from_iter([0_u64]).into_array()).0,
            sizes: TrackingLeaf::new(PrimitiveArray::from_iter([ELEMENTS]).into_array()).0,
        },
        elements,
        validity: None,
    });
    let path = FieldPath::from_name("items");
    let virtual_dt = UnnestSpec::virtual_row_dtype(&dtype, &path, UnnestNullHandling::Drop)?;
    let projection = pack([("item", col("items"))], Nullability::NonNullable).bind(&virtual_dt)?;
    let spec = UnnestSpec::new(path, projection)
        .with_element_filter(gt_eq(root(), lit(2_i32)).bind(&elem_dt)?);
    let plan = Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(VecFieldTable {
            dtype,
            cols: vec![list],
        }),
    });
    let bp = Arc::new(Blueprint::compile_emit(None, Emit::unnest(spec)));
    let scan = Scan::builder(plan, ScanRequest::new(bp), OrderMode::RowOrdered)
        .with_chunking(Chunking::Aligned { max_rows: 1 })
        .start();
    let (batches, stats) = collect_all_batches(&scan)?;
    assert!(batches.is_empty());
    assert_eq!(stats.zones_pruned_static, ELEMENTS.div_ceil(4));
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(decodes.load(Ordering::Relaxed), 0);
    Ok(())
}
