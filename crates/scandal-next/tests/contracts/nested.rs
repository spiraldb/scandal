use super::*;
use scandal_next::plan::AggRequest;
use scandal_next::plan::{Span, Step};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::count::Count};
use vortex_array::arrays::BoolArray;
use vortex_expr::get_item;

#[test]
fn count_nested_field_needs_both_validities() {
    let x = PrimitiveArray::from_option_iter([Some(1i64), Some(2), None, Some(4)]);
    let p = nested(ColumnPlan::resident(x.into_array()));
    let count = AggRequest::expr(
        get_item("x", col("a")).bind(p.dtype()).unwrap(),
        Count.bind(Default::default()),
    );
    let (out, reads) = run(p, Emit::scalar_aggregate(vec![count]), None, Wanted::All);
    assert!(reads.is_empty());
    assert_eq!(out, vec![vec![Scalar::from(2u64)]]);
}

fn delayed(value: Arc<ColumnPlan>, offset: u64) -> Arc<ColumnPlan> {
    let cell = Cell::read(
        Span {
            object: 0,
            offset,
            len: 1,
        },
        move |_| Ok(Step::Ready(value.clone(), 0)),
    );
    Arc::new(ColumnPlan::unopened(4, ints([0]).dtype().clone(), cell))
}

fn nested(x: Arc<ColumnPlan>) -> Arc<Plan> {
    let fields = vec![x, delayed(ints(20..24), 200), delayed(ints(30..34), 300)];
    let dtype = DType::Struct(
        StructFields::new(
            ["x", "y", "z"].into_iter().collect(),
            fields.iter().map(|p| p.dtype().clone()).collect(),
        ),
        Nullability::Nullable,
    );
    let bits = ColumnPlan::resident(BoolArray::from_iter([true, false, true, true]).into_array());
    let validity = Arc::new(Plan::packed(4, bits.dtype().clone(), Cell::ready(bits)));
    group(vec![Arc::new(
        Plan::structure(4, dtype, Children::resident(fields), Some(validity)).unwrap(),
    )])
}

#[test]
fn deferred_struct_visits_only_the_chosen_paths_and_validity() {
    for limit in [0i64, 3] {
        let p = nested(delayed(ints(0..4), 100));
        let path = Path::from(&[FieldOrdinal(0), FieldOrdinal(1)][..]);
        let emit = Path::project(p.dtype(), vec![path]).unwrap();
        let filter = compare_with_mode(
            CompareOperator::Lt,
            CompareMode::TOTAL_ORDER,
            get_item("x", col("a")),
            lit(limit),
        );
        let (out, reads) = run(p, emit, Some(filter), Wanted::All);
        // The engine may ask for the output together with the test, but never for a path nobody named.
        assert!(
            reads == [100, 200] || limit == 0 && reads == [100],
            "{reads:?}"
        );
        assert_eq!(
            out.iter()
                .map(|r| r[0].as_primitive().as_::<i64>().unwrap())
                .collect::<Vec<_>>(),
            if limit == 0 { vec![] } else { vec![20, 22] }
        );
    }
}

#[test]
fn nested_zone_is_evidence_for_the_child_alone() {
    let z = ZoneTable::from_zones(
        ints([0]).dtype().clone(),
        vec![4].into(),
        &[Zone {
            min: Some(7i64.into()),
            ..Default::default()
        }],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let x = Arc::try_unwrap(delayed(ints(7..11), 100))
        .ok()
        .unwrap()
        .with_evidence(Evidence::zones(Cell::ready(z)));
    let p = nested(Arc::new(x));
    let emit = Path::project(p.dtype(), vec![Path::from(FieldOrdinal(0))]).unwrap();
    let filter = compare_with_mode(
        CompareOperator::Lt,
        CompareMode::TOTAL_ORDER,
        get_item("x", col("a")),
        lit(3i64),
    );
    let (out, reads) = run(p, emit, Some(filter), Wanted::All);
    assert!(out.is_empty() && reads.is_empty(), "{reads:?}");
}

#[test]
fn fallible_nested_expression_does_not_demand_the_entire_struct() {
    let p = nested(delayed(ints(1..5), 100));
    let expr = binary(NumericOperator::Div, lit(12i64), get_item("x", col("a")));
    let emit = scandal_next::plan::Emit::Project(
        vortex_expr::pack([("ratio", expr)], Nullability::NonNullable)
            .bind(p.dtype())
            .unwrap(),
    );
    let (out, reads) = run(p, emit, None, Wanted::All);
    assert_eq!(reads, [100]);
    assert_eq!(out[0][0].as_primitive().as_::<i64>(), Some(12));
    assert!(out[1][0].is_null());
}

#[test]
fn one_of_ten_thousand_columns_opens_only_its_own_child() {
    let columns = 10_000;
    let last = columns - 1;
    let dtype = DType::Struct(
        StructFields::new(
            (0..columns)
                .map(|i| vortex_array::dtype::FieldName::from(format!("field_{i}")))
                .collect(),
            vec![ints([0]).dtype().clone(); columns],
        ),
        Nullability::NonNullable,
    );
    let children = Children::new(move |i| {
        assert_eq!(i, last);
        Ok(ints([42]))
    });
    let p = Arc::new(Plan::group(1, dtype, children).unwrap());
    let emit = Path::project(p.dtype(), vec![Path::from(&[FieldOrdinal(last)][..])]).unwrap();
    let (out, reads) = run(p, emit, None, Wanted::All);
    assert!(reads.is_empty());
    assert_eq!(out, vec![vec![Scalar::from(42i64)]]);
}

#[test]
fn a_null_at_any_of_sixteen_levels_hides_the_leaf() {
    let mut child = ints(0..17);
    for level in 0..16 {
        let dtype = DType::struct_([("x", child.dtype().clone())], Nullability::Nullable);
        let bits =
            ColumnPlan::resident(BoolArray::from_iter((0..17).map(|i| i != level)).into_array());
        let validity = Arc::new(Plan::packed(17, bits.dtype().clone(), Cell::ready(bits)));
        child = Arc::new(
            Plan::structure(17, dtype, Children::resident(vec![child]), Some(validity)).unwrap(),
        );
    }
    let p = group(vec![child]);
    let path = Path::from(&[FieldOrdinal(0); 17][..]);
    let emit = Path::project(p.dtype(), vec![path]).unwrap();
    let (out, reads) = run(p, emit, None, Wanted::All);
    assert!(reads.is_empty());
    assert_eq!(out.len(), 17);
    assert!(out[..16].iter().all(|row| row[0].is_null()));
    assert_eq!(out[16][0].as_primitive().as_::<i64>(), Some(16));
}
