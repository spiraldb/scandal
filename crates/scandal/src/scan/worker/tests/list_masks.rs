use super::*;
use vortex_array::arrays::listview::ListViewArraySlotsExt;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_expr::{Lambda, var};
use vortex_functions::list_transform::{ListTransform, ListTransformOptions};

#[test]
fn deep_list_field_mask_prunes_unreferenced_nested_elements_zero_io() -> VortexResult<()> {
    // Schema: Struct {
    //   items: List<Struct {
    //     inner: List<Struct { keep: i32, drop_inner: i32 }>,
    //     drop_outer: i32,
    //   }>,
    //   drop_top: i32,
    // }
    let inner_elem_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["keep", "drop_inner"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let inner_list_dt = DType::List(Arc::new(inner_elem_dt.clone()), Nullability::NonNullable);
    let outer_elem_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["inner", "drop_outer"]),
            vec![
                inner_list_dt.clone(),
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let outer_list_dt = DType::List(Arc::new(outer_elem_dt.clone()), Nullability::NonNullable);
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["items", "drop_top"]),
            vec![
                outer_list_dt,
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    // 2 outer rows:
    //   row 0 -> outer[0..2]:
    //     outer[0] -> inner[0..2] = [10, 20]
    //     outer[1] -> inner[2..3] = [30]
    //   row 1 -> outer[2..3]:
    //     outer[2] -> inner[3..5] = [40, 50]
    let keep_decodes = Arc::new(AtomicUsize::new(0));
    let drop_inner_decodes = Arc::new(AtomicUsize::new(0));
    let drop_outer_decodes = Arc::new(AtomicUsize::new(0));
    let drop_top_decodes = Arc::new(AtomicUsize::new(0));

    let keep_leaf = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([10_i32, 20, 30, 40, 50]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&keep_decodes),
    })));
    let drop_inner_leaf = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([99_i32, 99, 99, 99, 99]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&drop_inner_decodes),
    })));
    let inner_elements = Arc::new(Plan::Struct {
        row_count: 5,
        fields: Arc::new(VecFieldSource {
            dtype: inner_elem_dt,
            cols: vec![keep_leaf, drop_inner_leaf],
        }),
    });
    let inner_offsets = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([0_u32, 2, 3, 5]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::new(AtomicUsize::new(0)),
    })));
    let inner_list = Arc::new(Plan::List {
        row_count: 3,
        dtype: inner_list_dt,
        mapping: ListMapping::Offsets(inner_offsets),
        elements: inner_elements,
        validity: None,
    });
    let drop_outer_leaf = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([77_i32, 77, 77]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&drop_outer_decodes),
    })));
    let outer_elements = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(VecFieldSource {
            dtype: outer_elem_dt,
            cols: vec![inner_list, drop_outer_leaf],
        }),
    });
    let outer_offsets = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([0_u32, 2, 3]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::new(AtomicUsize::new(0)),
    })));
    let outer_list = Arc::new(Plan::List {
        row_count: 2,
        dtype: DType::List(
            Arc::new(
                root_dt
                    .as_struct_fields_opt()
                    .unwrap()
                    .field_by_index(0)
                    .unwrap()
                    .as_list_element_opt()
                    .unwrap()
                    .as_ref()
                    .clone(),
            ),
            Nullability::NonNullable,
        ),
        mapping: ListMapping::Offsets(outer_offsets),
        elements: outer_elements,
        validity: None,
    });
    let drop_top_leaf = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([88_i32, 88]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&drop_top_decodes),
    })));
    let root = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: root_dt.clone(),
            cols: vec![outer_list, drop_top_leaf],
        }),
    });

    // Projection: list_transform(col("items"), (outer) -> list_transform(outer.inner, (e) -> e.keep))
    let inner_lambda = Lambda::new(["e"], get_item("keep", var("e")))?;
    let inner_transform = vortex_expr::Expression::try_new(
        ListTransform.bind(ListTransformOptions::Lambda(inner_lambda)),
        [get_item("inner", var("outer"))],
    )?;
    let outer_lambda = Lambda::new(["outer"], inner_transform)?;
    let proj_expr = vortex_expr::Expression::try_new(
        ListTransform.bind(ListTransformOptions::Lambda(outer_lambda)),
        [col("items")],
    )?
    .bind(&root_dt)?;

    let request = ScanRequest::new(None, crate::plan::Emit::Project(proj_expr));
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::open_with_scheduler(root, request, sched, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut batches = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => batches.push(b),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(batches.len(), 1);
    assert_eq!(keep_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(
        drop_inner_decodes.load(Ordering::Relaxed),
        0,
        "unreferenced deepest list element field must never be decoded!"
    );
    assert_eq!(
        drop_outer_decodes.load(Ordering::Relaxed),
        0,
        "unreferenced outer list element field must never be decoded!"
    );
    assert_eq!(
        drop_top_decodes.load(Ordering::Relaxed),
        0,
        "unreferenced top-level struct field must never be decoded!"
    );

    let outer_arr = batches[0].clone().execute::<ListViewArray>(&mut ctx)?;
    assert_eq!(outer_arr.len(), 2);
    let inner_arr = outer_arr
        .elements()
        .clone()
        .execute::<ListViewArray>(&mut ctx)?;
    assert_eq!(inner_arr.len(), 3);
    let keep_arr = inner_arr
        .elements()
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(keep_arr.as_slice::<i32>(), &[10, 20, 30, 40, 50]);
    Ok(())
}
