use std::ptr;

use scandal::plan::Span;

use super::*;

fn list(elements: Arc<ColumnPlan>, offsets: &[i64]) -> Arc<ColumnPlan> {
    let dtype = DType::List(Arc::new(elements.dtype().clone()), Nullability::NonNullable);
    let offsets =
        ColumnPlan::resident(PrimitiveArray::from_iter(offsets.iter().copied()).into_array());
    Arc::new(ColumnPlan::list(dtype, offsets, elements, None).unwrap())
}

#[test]
fn projected_unnest_skips_an_unobserved_inner_field() {
    let lines = ColumnPlan::resident(PrimitiveArray::from_iter([11i64, 12, 13]).into_array());
    // scan_batches rejects any read. Only the unobserved first field needs one.
    let unused = Arc::new(ColumnPlan::array(
        3,
        lines.dtype().clone(),
        Span {
            object: 0,
            offset: 0,
            len: 4096,
        },
        |_| panic!("unused sibling was decoded"),
    ));
    let frame = DType::struct_(
        [
            ("unused", unused.dtype().clone()),
            ("line", lines.dtype().clone()),
        ],
        Nullability::NonNullable,
    );
    let frames =
        ColumnPlan::structure(3, frame, Children::resident(vec![unused, lines]), None).unwrap();
    let inner = list(Arc::new(frames), &[0, 2, 2, 3]);
    let outer = list(inner, &[0, 1, 3]);
    let dtype = DType::struct_([("items", outer.dtype().clone())], Nullability::NonNullable);
    let plan = scandal_plan {
        session: new_scan_session(),
        plan: Arc::new(Plan::group(2, dtype, Children::resident(vec![outer])).unwrap()),
    };

    let projection = encode(root());
    let items = scandal_bytes::from("items");
    let line = scandal_bytes::from("line");
    let parts = [ptr::from_ref(&items), ptr::null(), ptr::from_ref(&line)];
    let path = scandal_field_path {
        parts: parts.as_ptr(),
        len: parts.len(),
    };
    let request = scandal_projected_unnest {
        lists: scandal_zipped_unnest {
            first: scandal_unnest {
                list_path: &items,
                list_path_len: 1,
                projection: projection.as_slice().into(),
                ..Default::default()
            },
            ..Default::default()
        },
        output_fields: &path,
        output_fields_len: 1,
    };
    let query = scandal_query {
        emit: scandal_emit {
            kind: SCANDAL_PROJECTED_UNNEST,
            unnest: ptr::from_ref(&request).cast(),
            ..Default::default()
        },
        ordered: 1,
        ..Default::default()
    };
    let mut rows = ResultRows::default();
    let mut ctx = plan.session.create_execution_ctx();
    scan_batches(&plan, &query, |batch| rows.append(&batch.batch, &mut ctx));
    assert_eq!(rows.positions, [0, 1, 1]);
    let values = rows
        .values
        .iter()
        .map(|row| {
            let items = row.as_struct().field("items").unwrap();
            items
                .as_list()
                .elements()
                .unwrap()
                .iter()
                .map(|item| {
                    item.as_struct()
                        .field("line")
                        .unwrap()
                        .as_primitive()
                        .as_::<i64>()
                        .unwrap()
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [vec![11, 12], vec![], vec![13]]);
}
